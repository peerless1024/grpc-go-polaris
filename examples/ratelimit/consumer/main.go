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
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	_ "github.com/polarismesh/grpc-go-polaris"
	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	namespace     string
	service       string
	calleeService string
)

func initArgs() {
	flag.StringVar(&namespace, "namespace", "default", "service namespace")
	flag.StringVar(&service, "service", "RateLimitEchoConsumerGRPC", "service name")
	flag.StringVar(&calleeService, "calleeService", "RateLimitEchoServerGRPC", "被调用服务的名称")
}

const (
	listenPort   = 19080
	defaultCount = 20
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	initArgs()
	flag.Parse()

	if len(namespace) == 0 || len(service) == 0 || len(calleeService) == 0 {
		log.Fatalf("namespace, service 和 calleeService 参数是必需的")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	polarisTarget := fmt.Sprintf("polaris://%s", calleeService)

	conn, err := grpcpolaris.DialContext(ctx, polarisTarget,
		grpcpolaris.WithClientNamespace(namespace),
		grpcpolaris.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		grpcpolaris.WithSrcService(service),
	)
	if err != nil {
		log.Fatalf("建立gRPC连接失败: %v", err)
	}
	defer conn.Close()

	address := fmt.Sprintf("0.0.0.0:%d", listenPort)

	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("HTTP监听失败 %s: %v", address, err)
	}

	listenAddr := listen.Addr().String()

	echoClient := pb.NewEchoServerClient(conn)
	echoHandler := &EchoHandler{
		echoClient: echoClient,
		ctx:        ctx,
	}

	// 启动时只打印一条关键信息
	log.Printf("服务启动成功 | 监听地址: %s | 目标服务: %s | 测试: curl 'http://%s?value=test&count=5'",
		listenAddr, calleeService, listenAddr)

	if err := http.Serve(listen, echoHandler); nil != err {
		log.Fatalf("HTTP服务运行错误: %v", err)
	}
}

// EchoHandler is a http.Handler that implements the echo service.
type EchoHandler struct {
	echoClient pb.EchoServerClient

	ctx context.Context
}

func (s *EchoHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	requestID := fmt.Sprintf("%d", startTime.UnixNano())

	err := r.ParseForm()
	if nil != err {
		w.WriteHeader(500)
		_, _ = w.Write([]byte(err.Error()))
		return
	}

	values := r.Form["value"]
	var value string
	if len(values) > 0 {
		value = values[0]
	}

	counts := r.Form["count"]
	count := defaultCount
	if len(counts) > 0 {
		v, err := strconv.Atoi(counts[0])
		if nil == err && v > 0 {
			count = v
		}
	}

	builder := strings.Builder{}
	successCount := 0
	errorCount := 0

	// 处理请求头中的元数据
	var md metadata.MD
	uid := r.Header.Get("uid")
	if len(uid) > 0 {
		md = metadata.Pairs("uid", uid)
		log.Printf("[REQUEST] [%s] 检测到用户ID: %s", requestID, uid)
	}

	// 添加其他可能的路由标签
	if userType := r.Header.Get("user-type"); userType != "" {
		if md == nil {
			md = metadata.Pairs("user-type", userType)
		} else {
			md = metadata.Join(md, metadata.Pairs("user-type", userType))
		}
		log.Printf("[REQUEST] [%s] 检测到用户类型: %s", requestID, userType)
	}

	if region := r.Header.Get("region"); region != "" {
		if md == nil {
			md = metadata.Pairs("region", region)
		} else {
			md = metadata.Join(md, metadata.Pairs("region", region))
		}
		log.Printf("[REQUEST] [%s] 检测到地区: %s", requestID, region)
	}

	ctx := metadata.NewOutgoingContext(s.ctx, md)

	for i := 0; i < count; i++ {
		resp, err := s.echoClient.Echo(ctx, &pb.EchoRequest{Value: value})

		if nil != err {
			errorCount++
			builder.Write([]byte(fmt.Sprintf("第%d次调用失败: %s\n", i+1, err.Error())))
			continue
		}

		successCount++
		responseValue := resp.GetValue()
		builder.Write([]byte(responseValue))
		builder.WriteByte('\n')
	}

	totalDuration := time.Since(startTime)

	w.WriteHeader(200)
	responseBody := builder.String()
	_, _ = w.Write([]byte(responseBody))

	// 精简为一条压测日志
	log.Printf("[PERF] %s %s | count=%d success=%d fail=%d duration=%v client=%s",
		r.Method, r.URL.Path, count, successCount, errorCount, totalDuration, r.RemoteAddr)

	time.Sleep(100 * time.Millisecond)
}
