/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

// FuzzParseAndValidate checks that ParseAndValidateConfig never panics, that a second Validate leaves a config it
// accepts unchanged, and that the config still validates after marshalling it to YAML.
// Run: go test -tags deadlock -fuzz=FuzzParseAndValidate -fuzztime=60s -parallel 2 ./pkg/common/configs/

package configs

import (
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/apache/yunikorn-core/pkg/log"
)

func FuzzParseAndValidate(f *testing.F) {
	log.UpdateLoggingConfig(map[string]string{"log.level": "WARN"})
	defer log.UpdateLoggingConfig(nil)

	f.Add([]byte("partitions:\n  - name: default\n    queues:\n      - name: root\n"))
	f.Add([]byte(`
partitions:
  - name: default
    queues:
      - name: root
        queues:
          - name: production
            resources:
              guaranteed:
                {memory: 1000, vcore: 10}
              max:
                {memory: 10000, vcore: 100}
          - name: sandbox
            parent: true
            submitacl: " sandbox"
  - name: gpu
    queues:
      - name: production
        adminacl: "admin admin"
        maxapplications: 10
`))
	f.Add([]byte(`
partitions:
  - name: default
    queues:
      - name: root
    placementrules:
      - name: User
        create: true
        filter:
          type: allow
          users:
            - test1
            - test1
          groups:
            - test1
            - test1
`))

	f.Fuzz(func(t *testing.T, content []byte) {
		conf, err := ParseAndValidateConfig(content)
		if err != nil {
			t.Skip("rejected by validation")
		}
		out, err := yaml.Marshal(conf)
		if err != nil {
			t.Fatalf("marshal of a validated config failed: %v", err)
		}
		if err = Validate(conf); err != nil {
			t.Fatalf("second validation failed: %v\n%s", err, out)
		}
		again, err := yaml.Marshal(conf)
		if err != nil || string(again) != string(out) {
			t.Fatalf("second validation changed the config: %v\n%s\n--- became ---\n%s", err, out, again)
		}
		if _, err = ParseAndValidateConfig(out); err != nil {
			t.Fatalf("serialised config no longer validates: %v\n%s", err, out)
		}
	})
}
