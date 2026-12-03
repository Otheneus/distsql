package mvcc

import (
	"github.com/Otheneus/distsql/pkg/hlc"
)

// ResolveIntent finalizes (or pushes) the intent of txn on key.
//
//   - Committed: the provisional version becomes a committed version at
//     txn.WriteTimestamp (the commit timestamp); if that is above the
//     intent's timestamp the version is rewritten there. An intent from
//     a different epoch than txn.Epoch was not part of the committed
//     attempt and is removed instead.
//   - Aborted: the intent and its provisional version are removed.
//   - Pending: a push; the intent is moved up to txn.WriteTimestamp if
//     that is higher (same epoch only), and stays an intent.
//
// It is a no-op (false) if key has no intent of this txn, which makes
// resolution idempotent.
func ResolveIntent(rw ReadWriter, key []byte, txn *TxnMeta, status TxnStatus) (bool, error) {
	mk := EncodeMetaKey(key)
	meta, ok, err := loadMeta(rw, mk)
	if err != nil || !ok || meta.txn.ID != txn.ID {
		return false, err
	}
	return resolve(rw, mk, meta, txn, status)
}

func resolve(rw ReadWriter, mk []byte, meta *intentMeta, txn *TxnMeta, status TxnStatus) (bool, error) {
	its := meta.txn.WriteTimestamp
	oldVK := versionKey(mk, its)
	sameEpoch := meta.txn.Epoch == txn.Epoch
	move := func(to hlc.Timestamp) error {
		if to == its {
			return nil
		}
		raw, err := rw.Get(oldVK)
		if err != nil {
			return err
		}
		rw.Delete(oldVK)
		rw.Put(versionKey(mk, to), raw)
		return nil
	}
	switch {
	case status == Pending:
		if !sameEpoch || !its.Less(txn.WriteTimestamp) {
			return false, nil
		}
		if err := move(txn.WriteTimestamp); err != nil {
			return false, err
		}
		meta.txn.WriteTimestamp = txn.WriteTimestamp
		rw.Put(mk, meta.encode())
	case status == Committed && sameEpoch:
		// The commit timestamp is never below the intent's timestamp.
		if err := move(txn.WriteTimestamp.Forward(its)); err != nil {
			return false, err
		}
		rw.Delete(mk)
	default: // Aborted, or committed at another epoch
		rw.Delete(oldVK)
		rw.Delete(mk)
	}
	return true, nil
}

// ResolveIntentRange resolves all intents of txn in [lo, hi) (see
// ResolveIntent). At most maxKeys intents are resolved if maxKeys > 0;
// resume is then the key to continue from.
func ResolveIntentRange(rw ReadWriter, lo, hi []byte, txn *TxnMeta, status TxnStatus, maxKeys int) (n int, resume []byte, err error) {
	type item struct {
		mk   []byte
		meta *intentMeta
	}
	var items []item
	err = forEachKey(rw, lo, hi, func(key, mk []byte, meta *intentMeta) (bool, error) {
		if meta == nil || meta.txn.ID != txn.ID {
			return false, nil
		}
		if maxKeys > 0 && len(items) >= maxKeys {
			resume = key
			return true, nil
		}
		items = append(items, item{mk, meta})
		return false, nil
	})
	if err != nil {
		return 0, nil, err
	}
	for _, it := range items {
		ok, err := resolve(rw, it.mk, it.meta, txn, status)
		if err != nil {
			return n, nil, err
		}
		if ok {
			n++
		}
	}
	return n, resume, nil
}
