/*
	Copyright 2026 Flant JSC

	Licensed under the Apache License, Version 2.0 (the "License");
	you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

		http://www.apache.org/licenses/LICENSE-2.0

	Unless required by applicable law or agreed to in writing, software
	distributed under the License is distributed on an "AS IS" BASIS,
	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
	limitations under the License.
*/

package utils

import (
	"sync"
	"time"
)

// AbandonLVMChangeForTest is for the tests of the controllers only. A change of key is
// unfinished until finish is called; confirm is the scan that reads the outcome.
func AbandonLVMChangeForTest(command, key string) (finish, confirm func()) {
	change := &lvmChange{command: command, keys: []string{key}}
	lvmChanges.abandon(change)
	return sync.OnceFunc(func() { lvmChanges.exit(change) }), func() { ConfirmLVMRead(time.Now().Add(time.Second)) }
}
