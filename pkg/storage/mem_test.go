package storage_test

import (
	"testing"

	"github.com/Otheneus/distsql/pkg/storage"
	"github.com/Otheneus/distsql/pkg/storage/storagetest"
)

func TestMemEngineConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Engine { return storage.NewMemEngine() })
}
