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

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism"
)

func TestWritePortFile(t *testing.T) {
	dir := t.TempDir()
	portFile := filepath.Join(dir, "job_port")

	if err := writePortFile(portFile, "localhost:43210"); err != nil {
		t.Fatalf("writePortFile() error = %v", err)
	}

	got, err := os.ReadFile(portFile)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", portFile, err)
	}
	if string(got) != "43210" {
		t.Errorf("port file content = %q, want %q", string(got), "43210")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", dir, err)
	}
	if len(entries) != 1 || entries[0].Name() != "job_port" {
		t.Errorf("unexpected directory entries: %v", entries)
	}
}

func TestWritePortFile_MissingParentDir(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing")
	portFile := filepath.Join(missingDir, "job_port")
	if err := writePortFile(portFile, "localhost:43210"); err == nil {
		t.Fatalf("writePortFile() error = nil, want non-nil")
	}
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Fatalf("missing parent dir was created or unexpected stat error: %v", err)
	}
}

func TestWritePortFile_InvalidEndpoint(t *testing.T) {
	portFile := filepath.Join(t.TempDir(), "job_port")
	if err := writePortFile(portFile, "not-a-host-port"); err == nil {
		t.Fatalf("writePortFile() error = nil, want non-nil")
	}
	if _, err := os.Stat(portFile); !os.IsNotExist(err) {
		t.Fatalf("port file exists or unexpected stat error: %v", err)
	}
}

func TestMakeJobClient_RejectsPortFileWithOverride(t *testing.T) {
	portFile := filepath.Join(t.TempDir(), "job_port")
	_, err := makeJobClient(context.Background(), prism.Options{}, "localhost:8073", portFile)
	if err == nil || !strings.Contains(err.Error(), "-job_port_file") {
		t.Fatalf("makeJobClient() error = %v, want error mentioning -job_port_file", err)
	}
}
