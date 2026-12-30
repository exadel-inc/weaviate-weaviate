//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package db

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObjectsBatcherCheckContext(t *testing.T) {
	t.Run("active context leaves errors untouched", func(t *testing.T) {
		ob := &objectsBatcher{errs: make([]error, 2)}

		assert.True(t, ob.checkContext(context.Background()))
		assert.Equal(t, []error{nil, nil}, ob.errs)
	})

	t.Run("expired context marks objects without previous error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		previous := errors.New("previous error")
		ob := &objectsBatcher{errs: []error{nil, previous}}

		assert.False(t, ob.checkContext(ctx))
		require.Error(t, ob.errs[0])
		assert.ErrorIs(t, ob.errs[0], context.Canceled)
		assert.Contains(t, ob.errs[0].Error(), "about to start vector indexing")
		assert.Same(t, previous, ob.errs[1])
	})
}
