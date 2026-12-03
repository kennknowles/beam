// Licensed to the Apache Software Foundation (ASF) under one
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package prism

import (
	"context"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	jobpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/jobmanagement_v1"
)

func TestStartJobServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	js, err := StartJobServer(ctx, Options{Port: 0})
	if err != nil {
		t.Fatalf("StartJobServer() error = %v", err)
	}
	stopped := false
	defer func() {
		if !stopped {
			js.Stop()
		}
	}()

	host, portStr, err := net.SplitHostPort(js.Endpoint())
	if err != nil {
		t.Fatalf("net.SplitHostPort(%q) error = %v", js.Endpoint(), err)
	}
	if host != "localhost" {
		t.Errorf("endpoint host = %q, want %q", host, "localhost")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 {
		t.Errorf("endpoint port = %q, want positive integer", portStr)
	}
	if _, err := js.Client().GetJobs(ctx, &jobpb.GetJobsRequest{}); err != nil {
		t.Fatalf("Client().GetJobs() error = %v", err)
	}

	js.Stop()
	stopped = true
	conn, dialErr := net.DialTimeout("tcp", js.Endpoint(), 200*time.Millisecond)
	if dialErr == nil {
		conn.Close()
		t.Fatalf("server still accepting connections at %q after Stop()", js.Endpoint())
	}
}

func TestStartJobServer_StopCancelsIdleTimer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var canceled atomic.Bool
	js, err := StartJobServer(ctx, Options{
		Port:                0,
		IdleShutdownTimeout: 50 * time.Millisecond,
		CancelFn: func(error) {
			canceled.Store(true)
		},
	})
	if err != nil {
		t.Fatalf("StartJobServer() error = %v", err)
	}
	js.Stop()

	time.Sleep(120 * time.Millisecond)
	if canceled.Load() {
		t.Fatalf("idle shutdown callback fired after Stop()")
	}
}
